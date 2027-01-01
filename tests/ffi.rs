//! Tests for the C interface. All default API users share a private test name.
mod common;

use common::{isolated_default_region, TestRegion};
use dmxp::ffi::*;
use serial_test::serial;
use std::ffi::{c_char, CString};
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

const OK: i32 = 0;
const INVALID_ARG: i32 = -2;
const EMPTY: i32 = -5;
const INTERNAL: i32 = -6;
const NOT_FOUND: i32 = -13;
const FULL: i32 = -4;
const OUT_OF_MEMORY: i32 = -12;
const BUSY: i32 = -14;
const DISCONNECTED: i32 = -10;

/// All settings at their defaults.
fn options() -> DmxpOptions {
    DmxpOptions {
        size: size_of::<DmxpOptions>(),
        region: ptr::null(),
        capacity: 0,
        disconnect_after_ms: 0,
    }
}

fn cstr(text: &str) -> CString {
    CString::new(text).unwrap()
}

fn open_producer(channel: &str, options: &DmxpOptions) -> *mut ProducerHandle {
    // SAFETY: both point to valid values.
    unsafe { dmxp_producer_open(cstr(channel).as_ptr(), options) }
}

fn open_consumer(channel: &str, options: &DmxpOptions) -> *mut ConsumerHandle {
    // SAFETY: both point to valid values.
    unsafe { dmxp_consumer_open(cstr(channel).as_ptr(), options) }
}

/// A producer and consumer on a channel no other test uses.
fn channel() -> (TestRegion, u32, *mut ProducerHandle, *mut ConsumerHandle) {
    static NEXT: AtomicU32 = AtomicU32::new(1);
    let region = isolated_default_region();
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let producer = open_producer(&id.to_string(), &DmxpOptions { capacity: 64, ..options() });
    assert!(!producer.is_null(), "producer");
    let consumer = open_consumer(&id.to_string(), &options());
    assert!(!consumer.is_null(), "consumer");
    (region, id, producer, consumer)
}

fn close(producer: *mut ProducerHandle, consumer: *mut ConsumerHandle) {
    unsafe {
        dmxp_producer_free(producer);
        dmxp_consumer_free(consumer);
    }
}

// The helpers below take handles from `channel`, which stay live until `close`,
// and pass pointers to local buffers of the stated size.

/// Never waits.
fn send(producer: *mut ProducerHandle, data: &[u8]) -> i32 {
    send_timeout(producer, data, 0)
}

fn send_timeout(producer: *mut ProducerHandle, data: &[u8], timeout_ms: i32) -> i32 {
    unsafe { dmxp_producer_send_timeout(producer, data.as_ptr(), data.len(), timeout_ms) }
}

fn meta() -> FFIMessageMeta {
    // SAFETY: the struct is plain integers, so all zeroes is valid.
    unsafe { std::mem::zeroed() }
}

/// Non-blocking receive into a buffer of `cap` bytes: (code, out_len, bytes, meta).
fn receive(consumer: *mut ConsumerHandle, cap: usize) -> (i32, usize, Vec<u8>, FFIMessageMeta) {
    let mut buf = vec![0u8; cap];
    let mut len = cap;
    let mut m = meta();
    let code =
        unsafe { dmxp_consumer_receive_ext(consumer, 0, buf.as_mut_ptr(), &mut len, &mut m) };
    buf.truncate(if code == OK { len } else { 0 });
    (code, len, buf, m)
}

#[test]
#[serial]
fn a_channel_table_that_cannot_be_read_safely_is_an_error() {
    let (test_region, id, producer, consumer) = channel();
    // Without its lock file, nobody can know who else is changing the table.
    let admin = test_region.names().lock_dir().unwrap().join("admin.lock");
    let hidden = admin.with_extension("hidden");
    std::fs::rename(&admin, &hidden).unwrap();
    let results = (grow(id, 128), remove(&id.to_string()));
    std::fs::rename(&hidden, &admin).unwrap();
    assert_eq!(results, ((INTERNAL, u32::MAX), INTERNAL));
    close(producer, consumer);
}

// ---------------------------------------------------------------------------
// Buffer too small
// ---------------------------------------------------------------------------

#[test]
#[serial]
fn small_buffer_keeps_the_message_and_its_metadata() {
    let (_region, id, p, c) = channel();
    assert_eq!(send(p, b"first message"), OK);
    assert_eq!(send(p, b"second"), OK);

    for _ in 0..2 {
        let (code, len, ..) = receive(c, 4);
        assert_eq!((code, len), (INVALID_ARG, 13));
    }
    let (code, _, data, m) = receive(c, 64);
    assert_eq!((code, data.as_slice()), (OK, &b"first message"[..]));
    assert_eq!((m.channel_id, m.payload_len), (id, 13));
    assert_eq!(m.sender_pid, std::process::id());
    assert!(m.timestamp_ns > 0);

    assert_eq!(receive(c, 64).2, b"second");
    assert_eq!(receive(c, 64).0, EMPTY);
    close(p, c);
}

#[test]
#[serial]
fn small_buffer_keeps_a_large_message() {
    let (_region, _, p, c) = channel();
    let big: Vec<u8> = (0..5000u32).map(|i| i as u8).collect();
    assert_eq!(send(p, &big), OK);
    assert_eq!(receive(c, 100).1, 5000);
    assert_eq!(receive(c, 5000).2, big);
    close(p, c);
}

#[test]
#[serial]
fn null_out_buf_is_a_size_query() {
    let (_region, _, p, c) = channel();
    assert_eq!(send(p, b"keep me"), OK);
    for given in [0usize, 1000] {
        let mut len = given;
        let code =
            unsafe { dmxp_consumer_receive_ext(c, 0, ptr::null_mut(), &mut len, ptr::null_mut()) };
        assert_eq!((code, len), (INVALID_ARG, 7));
    }
    assert_eq!(receive(c, 7).2, b"keep me");
    close(p, c);
}

#[test]
#[serial]
fn pending_message_is_returned_by_blocking_and_timed_receive_and_by_peek() {
    let (_region, _, p, c) = channel();
    assert_eq!(send(p, b"abcdef"), OK);
    assert_eq!(receive(c, 1).0, INVALID_ARG);

    // peek returns the pending message and leaves it pending
    let mut buf = [0u8; 16];
    for _ in 0..2 {
        let mut len = buf.len();
        let code = unsafe { dmxp_consumer_peek(c, buf.as_mut_ptr(), &mut len, ptr::null_mut()) };
        assert_eq!((code, &buf[..len]), (OK, &b"abcdef"[..]));
    }
    for timeout in [-1, 0, 20] {
        let mut len = buf.len();
        let code = unsafe {
            dmxp_consumer_peek_timeout(c, timeout, buf.as_mut_ptr(), &mut len, ptr::null_mut())
        };
        assert_eq!(
            (code, &buf[..len]),
            (OK, &b"abcdef"[..]),
            "timeout {timeout}"
        );
    }
    let mut len = 2;
    let code = unsafe { dmxp_consumer_peek(c, buf.as_mut_ptr(), &mut len, ptr::null_mut()) };
    assert_eq!((code, len), (INVALID_ARG, 6));

    let mut len = buf.len();
    let code =
        unsafe { dmxp_consumer_receive_ext(c, -1, buf.as_mut_ptr(), &mut len, ptr::null_mut()) };
    assert_eq!((code, &buf[..len]), (OK, &b"abcdef"[..]));
    close(p, c);
}

#[test]
#[serial]
fn threads_sharing_a_handle_lose_and_duplicate_nothing() {
    const COUNT: u32 = 2000;
    let (_region, _, p, c) = channel();
    let shared = c as usize;
    let producer = p as usize;
    let got = AtomicU32::new(0);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);

    let mut seen: Vec<u32> = std::thread::scope(|s| {
        s.spawn(move || {
            for i in 0..COUNT {
                while send(producer as *mut ProducerHandle, &i.to_le_bytes()) != OK {
                    assert!(std::time::Instant::now() < deadline, "send stuck");
                    std::thread::yield_now();
                }
            }
        });
        let readers: Vec<_> = (0..4)
            .map(|t| {
                let got = &got;
                s.spawn(move || {
                    let mut seen = Vec::new();
                    let mut turn = t;
                    while got.load(Ordering::Relaxed) < COUNT {
                        assert!(std::time::Instant::now() < deadline, "messages lost");
                        // every other attempt uses a buffer that is too small
                        turn += 1;
                        let cap = if turn % 2 == 0 { 1 } else { 4 };
                        let (code, len, data, _) = receive(shared as *mut ConsumerHandle, cap);
                        match code {
                            OK => {
                                seen.push(u32::from_le_bytes(data.try_into().unwrap()));
                                got.fetch_add(1, Ordering::Relaxed);
                            }
                            INVALID_ARG => assert_eq!(len, 4),
                            EMPTY => std::thread::yield_now(),
                            other => panic!("unexpected code {other}"),
                        }
                    }
                    seen
                })
            })
            .collect();
        readers
            .into_iter()
            .flat_map(|r| r.join().unwrap())
            .collect()
    });

    seen.sort_unstable();
    assert_eq!(seen, (0..COUNT).collect::<Vec<_>>());
    close(p, c);
}

// ---------------------------------------------------------------------------
// Last error text
// ---------------------------------------------------------------------------

/// (full length, text) using a buffer of `cap` bytes.
fn last_error(cap: usize) -> (usize, String) {
    let mut buf = vec![0x7f as std::ffi::c_char; cap.max(1)];
    let need = unsafe { dmxp_last_error(buf.as_mut_ptr(), cap) };
    if cap == 0 {
        return (need, String::new());
    }
    // SAFETY: the call above null-terminates when cap > 0.
    let text = unsafe { std::ffi::CStr::from_ptr(buf.as_ptr()) };
    (need, text.to_str().expect("utf-8").to_owned())
}

#[test]
#[serial]
fn failed_opens_set_the_last_error() {
    let (_region, _, p, c) = channel();

    assert!(open_producer("251", &DmxpOptions { capacity: 3, ..options() }).is_null());
    let (need, text) = last_error(256);
    assert!(text.contains("power of two"), "{text}");
    assert_eq!(need, text.len());
    assert_eq!(dmxp_last_error_code(), INVALID_ARG);

    // Per thread, and unchanged by success.
    assert_eq!(std::thread::spawn(|| dmxp_last_error_code()).join().unwrap(), OK);
    assert_eq!(send(p, b"x"), OK);
    assert_eq!(dmxp_last_error_code(), INVALID_ARG);
    close(p, c);
}

#[test]
#[serial]
fn a_missing_region_is_named_and_has_its_own_code() {
    let region = isolated_default_region(); // only a name so far
    for code in [grow(1, 64).0, remove("1")] {
        assert_eq!(code, NOT_FOUND);
        let text = last_error(256).1;
        assert!(text.contains(&region.0) && text.contains("DMXP_REGION"), "{text}");
        assert_eq!(dmxp_last_error_code(), NOT_FOUND);
    }
}

#[test]
#[serial]
fn last_error_is_truncated_safely_and_is_per_thread() {
    let (_region, _, p, c) = channel();
    assert!(open_consumer("256", &options()).is_null());
    let (need, full) = last_error(256);

    assert_eq!(last_error(6), (need, full[..5].to_owned()));
    assert_eq!(last_error(1), (need, String::new()));
    assert_eq!(last_error(0), (need, String::new()));
    assert_eq!(unsafe { dmxp_last_error(ptr::null_mut(), 100) }, need);

    std::thread::spawn(|| assert_eq!(last_error(16), (0, String::new())))
        .join()
        .unwrap();

    // success leaves it alone
    assert_eq!(send(p, b"x"), OK);
    assert_eq!(last_error(256).1, full);
    close(p, c);
}

#[test]
#[serial]
fn failed_calls_describe_themselves() {
    let (_region, _, p, c) = channel();
    assert_eq!(send(p, b"12345"), OK);
    assert_eq!(receive(c, 2).0, INVALID_ARG);
    let text = last_error(256).1;
    assert!(text.contains('5') && text.contains("buffer"), "{text}");

    assert_eq!(
        unsafe { dmxp_producer_send(ptr::null_mut(), b"a".as_ptr(), 1) },
        -1
    );
    assert!(last_error(256).1.contains("null"));
    close(p, c);
}

// ---------------------------------------------------------------------------
// Peek. These need the ring buffer's peek fix.
// ---------------------------------------------------------------------------

const TIMEOUT: i32 = -7;

/// Peek on another thread and fail, instead of hanging, if it doesn't return.
fn peek_within(consumer: *mut ConsumerHandle, timeout_ms: i32) -> (i32, Vec<u8>) {
    let c = consumer as usize;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = [0u8; 64];
        let mut len = buf.len();
        let code = unsafe {
            dmxp_consumer_peek_timeout(
                c as *mut ConsumerHandle,
                timeout_ms,
                buf.as_mut_ptr(),
                &mut len,
                ptr::null_mut(),
            )
        };
        let data = if code == OK {
            buf[..len].to_vec()
        } else {
            Vec::new()
        };
        tx.send((code, data)).ok();
    });
    rx.recv_timeout(std::time::Duration::from_secs(5))
        .expect("peek did not return")
}

#[test]
#[serial]
fn peek_on_an_empty_channel_reports_no_message() {
    let (_region, _, p, c) = channel();
    assert_eq!(peek_within(c, 0).0, EMPTY);
    assert_eq!(peek_within(c, 30).0, TIMEOUT);
    close(p, c);
}

#[test]
#[serial]
fn peek_returns_a_ready_message_without_consuming_it() {
    let (_region, _, p, c) = channel();
    assert_eq!(send(p, b"ready"), OK);
    for timeout in [0, 100, -1] {
        assert_eq!(peek_within(c, timeout), (OK, b"ready".to_vec()));
    }
    assert_eq!(receive(c, 16).2, b"ready");
    close(p, c);
}

#[test]
#[serial]
fn peek_with_a_negative_timeout_waits_for_a_message() {
    let (_region, _, p, c) = channel();
    let producer = p as usize;
    let sender = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(150));
        assert_eq!(send(producer as *mut ProducerHandle, b"late"), OK);
    });
    let start = std::time::Instant::now();
    assert_eq!(peek_within(c, -1), (OK, b"late".to_vec()));
    assert!(start.elapsed() >= std::time::Duration::from_millis(150));
    sender.join().unwrap();
    close(p, c);
}

// ---------------------------------------------------------------------------
// Null and zero-length arguments
// ---------------------------------------------------------------------------

const NULL_POINTER: i32 = -1;
const TOO_LARGE: i32 = -8;

#[test]
#[serial]
fn an_empty_message_may_be_a_null_pointer() {
    let (_region, _, p, c) = channel();
    assert_eq!(unsafe { dmxp_producer_send(p, ptr::null(), 0) }, OK);
    let ptrs = [b"ab".as_ptr(), ptr::null()];
    let lens = [2usize, 0];
    assert_eq!(
        unsafe { dmxp_producer_send_batch(p, ptrs.as_ptr(), lens.as_ptr(), 2) },
        OK
    );

    // nothing to copy, so a null buffer is big enough
    let mut len = 99;
    let code =
        unsafe { dmxp_consumer_receive_ext(c, 0, ptr::null_mut(), &mut len, ptr::null_mut()) };
    assert_eq!((code, len), (OK, 0));
    assert_eq!(receive(c, 8).2, b"ab");
    let (code, len, _, m) = receive(c, 0);
    assert_eq!((code, len, m.payload_len), (OK, 0, 0));
    close(p, c);
}

#[test]
#[serial]
fn bad_arguments_are_errors() {
    let (_region, _, p, c) = channel();
    unsafe {
        assert_eq!(dmxp_producer_send(p, ptr::null(), 1), NULL_POINTER);
        assert_eq!(dmxp_producer_send(p, b"a".as_ptr(), usize::MAX), TOO_LARGE);

        let ptrs = [ptr::null::<u8>()];
        let lens = [1usize];
        assert_eq!(
            dmxp_producer_send_batch(p, ptrs.as_ptr(), lens.as_ptr(), 1),
            NULL_POINTER
        );
        // an empty batch reads nothing
        assert_eq!(dmxp_producer_send_batch(p, ptr::null(), ptr::null(), 0), OK);
        assert_eq!(
            dmxp_producer_send_batch(p, ptrs.as_ptr(), lens.as_ptr(), usize::MAX / 2),
            INVALID_ARG
        );

        assert_eq!(dmxp_producer_channel_id(ptr::null_mut()), NULL_POINTER);
        assert_eq!(dmxp_consumer_channel_id(ptr::null_mut()), NULL_POINTER);
        let mut len = 0;
        assert_eq!(
            dmxp_consumer_receive_ext(
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                &mut len,
                ptr::null_mut()
            ),
            NULL_POINTER
        );
        assert_eq!(
            dmxp_consumer_peek(c, ptr::null_mut(), ptr::null_mut(), ptr::null_mut()),
            NULL_POINTER
        );
        dmxp_producer_free(ptr::null_mut());
        dmxp_consumer_free(ptr::null_mut());
    }
    assert_eq!(receive(c, 8).0, EMPTY, "no bad call may have sent anything");
    close(p, c);
}

#[test]
#[serial]
fn a_message_too_large_for_the_store_is_refused() {
    let (_region, _, p, c) = channel();
    assert_eq!(send(p, &vec![0u8; 40 << 20]), TOO_LARGE);
    assert_eq!(send(p, b"next"), OK);
    assert_eq!(receive(c, 8).2, b"next");
    close(p, c);
}

// ---------------------------------------------------------------------------
// Growing a channel
// ---------------------------------------------------------------------------

/// (code, capacity_out), which starts as `u32::MAX`.
fn grow(channel: u32, capacity: u32) -> (i32, u32) {
    let mut now = u32::MAX;
    // SAFETY: `now` is writable.
    let code = unsafe {
        dmxp_channel_grow(ptr::null(), cstr(&channel.to_string()).as_ptr(), capacity, &mut now)
    };
    (code, now)
}

fn remove(channel: &str) -> i32 {
    // SAFETY: a null region is allowed.
    unsafe { dmxp_channel_remove(ptr::null(), cstr(channel).as_ptr()) }
}

/// A producer and consumer on a channel of 4 slots.
fn small_channel(id: u32) -> (TestRegion, *mut ProducerHandle, *mut ConsumerHandle) {
    let region = isolated_default_region();
    let producer = open_producer(&id.to_string(), &DmxpOptions { capacity: 4, ..options() });
    assert!(!producer.is_null(), "producer");
    let consumer = open_consumer(&id.to_string(), &options());
    assert!(!consumer.is_null(), "consumer");
    (region, producer, consumer)
}

#[test]
#[serial]
fn growing_keeps_unread_messages_in_order_and_makes_room() {
    let (_region, p, c) = small_channel(210);
    for i in 0..4u8 {
        assert_eq!(send(p, &[i]), OK);
    }
    assert_eq!(send(p, &[4]), FULL);

    assert_eq!(grow(210, 16), (OK, 16));
    for i in 4..16u8 {
        assert_eq!(send(p, &[i]), OK, "message {i}");
    }
    for i in 0..16u8 {
        assert_eq!(receive(c, 1).2, [i]);
    }
    assert_eq!(receive(c, 1).0, EMPTY);
    close(p, c);
}

#[test]
#[serial]
fn growing_to_no_more_than_the_capacity_changes_nothing() {
    let (_region, p, c) = small_channel(211);
    assert_eq!(grow(211, 4), (OK, 4));
    assert_eq!(grow(211, 2), (OK, 4));
    for i in 0..4u8 {
        assert_eq!(send(p, &[i]), OK);
    }
    assert_eq!(send(p, &[4]), FULL);
    for capacity in [4, 8] {
        // SAFETY: a null `capacity_out` is allowed.
        let code = unsafe {
            dmxp_channel_grow(ptr::null(), cstr("211").as_ptr(), capacity, ptr::null_mut())
        };
        assert_eq!(code, OK);
    }
    assert_eq!(send(p, &[4]), OK);
    close(p, c);
}

#[test]
#[serial]
fn a_growth_that_is_refused_says_why_and_writes_nothing() {
    let region = isolated_default_region();
    assert_eq!(grow(212, 8), (NOT_FOUND, u32::MAX), "no region");
    assert_eq!(remove("212"), NOT_FOUND, "no region may have been created");

    let (_region, p, c) = small_channel(212);
    for bad in [0, 1, 3] {
        assert_eq!(grow(212, bad), (INVALID_ARG, u32::MAX), "capacity {bad}");
    }
    assert_eq!(grow(213, 8), (NOT_FOUND, u32::MAX));
    assert_eq!(remove("213"), NOT_FOUND, "no channel may have been created");
    assert_eq!(grow(212, 1 << 30), (OUT_OF_MEMORY, u32::MAX));
    assert_eq!(dmxp_last_error_code(), OUT_OF_MEMORY);
    close(p, c);
    drop(region);
}

#[test]
#[serial]
fn the_next_growth_waits_for_the_messages_from_before_the_last_one() {
    let (_region, p, c) = small_channel(214);
    for i in 0..3u8 {
        assert_eq!(send(p, &[i]), OK);
    }
    assert_eq!(grow(214, 8), (OK, 8));
    assert_eq!(grow(214, 16), (BUSY, u32::MAX));
    assert!(last_error(256).1.contains("receive them"));
    // Large enough already, so nothing has to be done.
    assert_eq!(grow(214, 8), (OK, 8));

    for i in 0..3u8 {
        assert_eq!(receive(c, 1).2, [i]);
    }
    assert_eq!(grow(214, 16), (OK, 16));
    close(p, c);
}

// ---------------------------------------------------------------------------
// Opening
// ---------------------------------------------------------------------------

fn channel_id(producer: *mut ProducerHandle) -> i32 {
    // SAFETY: null or a live handle.
    unsafe { dmxp_producer_channel_id(producer) }
}

#[test]
#[serial]
fn a_name_is_the_same_channel_for_everyone_and_the_consumer_may_start() {
    let _region = isolated_default_region();
    // SAFETY: null options are allowed.
    let consumer = unsafe { dmxp_consumer_open(cstr("jobs").as_ptr(), ptr::null()) };
    assert!(!consumer.is_null(), "{}", last_error(256).1);
    // SAFETY: as above.
    let producer = unsafe { dmxp_producer_open(cstr("jobs").as_ptr(), ptr::null()) };
    assert_eq!(channel_id(producer), 255, "the highest free number");
    // SAFETY: the handle is live.
    assert_eq!(unsafe { dmxp_consumer_channel_id(consumer) }, 255);
    assert_eq!(send(producer, b"hello"), OK);
    let (code, _, data, meta) = receive(consumer, 16);
    assert_eq!((code, data, meta.channel_id), (OK, b"hello".to_vec(), 255));

    // By its number, the channel can only be looked after.
    assert!(open_producer("255", &options()).is_null());
    assert_eq!(dmxp_last_error_code(), INVALID_ARG);
    let text = last_error(256).1;
    assert!(text.contains("\"jobs\""), "{text}");
    assert!(open_consumer("255", &options()).is_null());
    assert_eq!(dmxp_last_error_code(), INVALID_ARG);
    assert_eq!(grow(255, 2048), (OK, 2048));

    assert_eq!(remove("jobs"), BUSY, "it is open");
    assert!(last_error(256).1.contains("in use"));
    close(producer, consumer);
    assert_eq!(remove("255"), OK);
    assert_eq!(remove("jobs"), NOT_FOUND);
}

#[test]
#[serial]
fn the_region_and_the_capacity_can_be_given() {
    let _default = isolated_default_region();
    let other = TestRegion::new("ffi_other");
    let name = cstr(&other.0);
    let in_other = DmxpOptions { region: name.as_ptr(), capacity: 2, ..options() };
    let (here, there) = (open_producer("1", &options()), open_producer("1", &in_other));
    assert!(!here.is_null() && !there.is_null());
    assert_eq!(send(there, b"1"), OK);
    assert_eq!(send(there, b"2"), OK);
    assert_eq!(send(there, b"3"), FULL);

    let consumer = open_consumer("1", &options());
    assert_eq!(receive(consumer, 8).0, EMPTY, "regions are separate");
    let larger = DmxpOptions { capacity: 4, ..in_other };
    let other_consumer = open_consumer("1", &larger);
    assert!(!other_consumer.is_null());
    assert_eq!(send(there, b"3"), OK, "opening with a capacity grows the channel");
    for expected in [b"1", b"2", b"3"] {
        assert_eq!(receive(other_consumer, 8).2, expected);
    }

    let mut now = 0;
    // SAFETY: the strings and `now` are valid.
    unsafe {
        assert_eq!(dmxp_channel_grow(name.as_ptr(), cstr("1").as_ptr(), 8, &mut now), OK);
        assert_eq!(now, 8);
        assert_eq!(dmxp_channel_remove(name.as_ptr(), cstr("1").as_ptr()), BUSY);
    }
    close(there, other_consumer);
    // SAFETY: as above.
    assert_eq!(unsafe { dmxp_channel_remove(name.as_ptr(), cstr("1").as_ptr()) }, OK);
    close(here, consumer);
}

#[test]
#[serial]
fn bad_names_are_refused_with_a_reason_and_create_nothing() {
    let region = isolated_default_region();
    let too_long = cstr(&"x".repeat(65));
    let latin1 = CString::new(b"caf\xe9".to_vec()).unwrap();
    let (empty, space, newline, number) = (cstr(""), cstr(" a"), cstr("a\nb"), cstr("256"));
    let bad = [
        (ptr::null(), "null"),
        (empty.as_ptr(), "1 to 64 bytes"),
        (too_long.as_ptr(), "1 to 64 bytes"),
        (space.as_ptr(), "white space"),
        (newline.as_ptr(), "control"),
        (number.as_ptr(), "0 to 255"),
        (latin1.as_ptr(), "UTF-8"),
    ];
    let refused = |code: i32, reason: &str| {
        assert_eq!((code, dmxp_last_error_code()), (INVALID_ARG, INVALID_ARG), "{reason}");
        let text = last_error(256).1;
        assert!(text.contains(reason) && text.contains("channel"), "{text}");
    };
    for (name, reason) in bad {
        // SAFETY: null or a valid string, and null options and results are allowed.
        unsafe {
            assert!(dmxp_producer_open(name, ptr::null()).is_null());
            refused(dmxp_last_error_code(), reason);
            assert!(dmxp_consumer_open(name, ptr::null()).is_null());
            refused(dmxp_last_error_code(), reason);
            refused(dmxp_channel_grow(ptr::null(), name, 4, ptr::null_mut()), reason);
            refused(dmxp_channel_remove(ptr::null(), name), reason);
        }
    }
    let too_long = cstr(&"r".repeat(41));
    let bad: [(*const c_char, &str); 3] =
        [(empty.as_ptr(), "1 to 40 bytes"), (too_long.as_ptr(), "1 to 40 bytes"), (latin1.as_ptr(), "UTF-8")];
    for (name, reason) in bad {
        assert!(open_producer("1", &DmxpOptions { region: name, ..options() }).is_null());
        assert_eq!(dmxp_last_error_code(), INVALID_ARG);
        assert!(last_error(256).1.contains(reason));
        // SAFETY: valid strings.
        assert_eq!(unsafe { dmxp_channel_remove(name, cstr("1").as_ptr()) }, INVALID_ARG);
        assert!(last_error(256).1.contains("region"));
    }
    assert_eq!(remove("1"), NOT_FOUND);
    assert!(last_error(256).1.contains(&region.0), "no region may have been created");
}

#[test]
#[serial]
fn options_may_be_shorter_but_not_unknown() {
    use std::mem::offset_of;
    let _region = isolated_default_region();
    let bytes = size_of::<DmxpOptions>();
    for size in [0, 1, size_of::<usize>() - 1, bytes - 1, bytes + 1, bytes + 8, usize::MAX] {
        assert!(open_producer("1", &DmxpOptions { size, ..options() }).is_null(), "{size}");
        assert_eq!(dmxp_last_error_code(), INVALID_ARG);
        let text = last_error(256).1;
        assert!(text.contains("size") && text.contains(&size.to_string()), "{text}");
    }
    // What lies after `size` must not be read: here it would be refused.
    let garbage = DmxpOptions {
        region: ptr::dangling(),
        capacity: 3,
        disconnect_after_ms: -1,
        ..options()
    };
    let short = DmxpOptions { size: offset_of!(DmxpOptions, region), ..garbage };
    let producer = open_producer("1", &short);
    assert!(!producer.is_null(), "{}", last_error(256).1);
    let short = DmxpOptions {
        size: offset_of!(DmxpOptions, capacity),
        region: ptr::null(),
        ..garbage
    };
    let consumer = open_consumer("1", &short);
    assert!(!consumer.is_null(), "{}", last_error(256).1);
    close(producer, consumer);

    let negative = DmxpOptions { disconnect_after_ms: -1, ..options() };
    assert!(open_consumer("1", &negative).is_null());
    assert_eq!(dmxp_last_error_code(), INVALID_ARG);
    assert!(last_error(256).1.contains("disconnect_after_ms"));
}

// ---------------------------------------------------------------------------
// Waiting
// ---------------------------------------------------------------------------

fn send_batch(producer: *mut ProducerHandle, count: usize, timeout_ms: Option<i32>) -> i32 {
    let (data, lengths) = (vec![b"x".as_ptr(); count], vec![1; count]);
    // SAFETY: both arrays have `count` valid entries.
    unsafe {
        match timeout_ms {
            Some(ms) => {
                dmxp_producer_send_batch_timeout(producer, data.as_ptr(), lengths.as_ptr(), count, ms)
            }
            None => dmxp_producer_send_batch(producer, data.as_ptr(), lengths.as_ptr(), count),
        }
    }
}

#[test]
#[serial]
fn sends_wait_for_room_as_long_as_they_are_told() {
    let (_region, p, c) = small_channel(215);
    assert_eq!(send_batch(p, 4, None), OK);
    let start = Instant::now();
    assert_eq!(send(p, b"y"), FULL);
    assert_eq!(send_batch(p, 2, Some(0)), FULL);
    assert!(start.elapsed() < Duration::from_millis(50));
    let start = Instant::now();
    assert_eq!(send_timeout(p, b"y", 100), FULL);
    assert_eq!(send_batch(p, 2, Some(100)), FULL);
    assert!(start.elapsed() >= Duration::from_millis(200));
    assert_eq!(dmxp_last_error_code(), FULL);

    // A batch that can never fit doesn't wait.
    let start = Instant::now();
    assert_eq!(send_batch(p, 5, Some(-1)), INVALID_ARG);
    assert!(start.elapsed() < Duration::from_secs(1));

    type Send = fn(*mut ProducerHandle) -> i32;
    let waiting: [(Send, usize); 4] = [
        // SAFETY: the handle is live and the data valid.
        (|p| unsafe { dmxp_producer_send(p, b"z".as_ptr(), 1) }, 1),
        (|p| send_timeout(p, b"z", -1), 1),
        (|p| send_batch(p, 2, None), 2),
        (|p| send_batch(p, 2, Some(-1)), 2),
    ];
    for (send, count) in waiting {
        let shared = p as usize;
        let sender = std::thread::spawn(move || send(shared as *mut ProducerHandle));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!sender.is_finished());
        for _ in 0..count {
            assert_eq!(receive(c, 1).0, OK);
        }
        assert_eq!(sender.join().unwrap(), OK);
    }

    let start = Instant::now();
    // SAFETY: as above.
    assert_eq!(unsafe { dmxp_producer_send(p, b"y".as_ptr(), 1) }, FULL);
    let took = start.elapsed();
    assert!(took >= Duration::from_secs(5) && took < Duration::from_secs(8), "{took:?}");
    close(p, c);
}

fn receive_waiting(consumer: *mut ConsumerHandle, timeout_ms: i32) -> i32 {
    let (mut buf, mut len) = ([0u8; 16], 16);
    // SAFETY: the handle is live and the buffer has 16 bytes.
    unsafe {
        dmxp_consumer_receive_ext(consumer, timeout_ms, buf.as_mut_ptr(), &mut len, ptr::null_mut())
    }
}

#[test]
#[serial]
fn a_receive_gives_up_without_producers_only_if_asked_to() {
    let (_region, id, p, patient) = channel();
    let patience = DmxpOptions { disconnect_after_ms: 300, ..options() };
    let consumer = open_consumer(&id.to_string(), &patience);
    assert!(!consumer.is_null());
    assert_eq!(send(p, b"last"), OK);
    // SAFETY: not used again.
    unsafe { dmxp_producer_free(p) };
    assert_eq!(receive_waiting(consumer, -1), OK);

    let start = Instant::now();
    assert_eq!(receive_waiting(consumer, -1), DISCONNECTED);
    let took = start.elapsed();
    assert!(took >= Duration::from_millis(300) && took < Duration::from_secs(3), "{took:?}");
    assert_eq!(receive_waiting(consumer, 500), -7, "a limit is a limit");

    // Without the option it waits on, and so does peek with it.
    let (shared, peeker) = (patient as usize, consumer as usize);
    let receiver = std::thread::spawn(move || receive_waiting(shared as *mut ConsumerHandle, -1));
    let peeker = std::thread::spawn(move || peek_within(peeker as *mut ConsumerHandle, -1));
    std::thread::sleep(Duration::from_millis(1000));
    assert!(!receiver.is_finished() && !peeker.is_finished());
    let p = open_producer(&id.to_string(), &options());
    while !(receiver.is_finished() && peeker.is_finished()) {
        assert_eq!(send(p, b"back"), OK);
        std::thread::sleep(Duration::from_millis(5));
        assert!(start.elapsed() < Duration::from_secs(20));
    }
    assert_eq!(receiver.join().unwrap(), OK);
    assert_eq!(peeker.join().unwrap().0, OK);
    // SAFETY: not used again.
    unsafe { dmxp_consumer_free(patient) };
    close(p, consumer);
}

// ---------------------------------------------------------------------------
// include/dmxp.h
// ---------------------------------------------------------------------------

#[test]
fn header_declares_every_exported_function() {
    let header = include_str!("../include/dmxp.h");
    let exported: Vec<&str> = include_str!("../src/ffi.rs")
        .split("extern \"C\" fn ")
        .skip(1)
        .map(|rest| rest.split('(').next().unwrap())
        .collect();
    assert!(exported.len() >= 18, "{exported:?}");
    for name in exported {
        assert!(
            header.contains(&format!("{name}(")),
            "{name} is missing from dmxp.h"
        );
    }
}

const LIBRARY: &str = if cfg!(target_os = "macos") {
    "libdmxp.dylib"
} else {
    "libdmxp.so"
};

/// Where the built cdylib is. Cargo versions differ: it may be next to the test binary
/// (`debug/deps`) or up to four levels above it (`debug/build/<package>/<hash>/out`),
/// so take the newest.
fn library_dir() -> std::path::PathBuf {
    let exe = std::env::current_exe().unwrap();
    exe.ancestors()
        .skip(1)
        .take(5)
        .filter_map(|dir| {
            let modified = dir.join(LIBRARY).metadata().ok()?.modified().ok()?;
            Some((modified, dir.to_owned()))
        })
        .max()
        .unwrap_or_else(|| panic!("{LIBRARY} not found: run `cargo build` first"))
        .1
}

/// Whether a compiler answers. `var` overrides the default program.
fn compiler(var: &str, default: &str) -> Option<String> {
    let cc = std::env::var(var).unwrap_or_else(|_| default.to_owned());
    let found = std::process::Command::new(&cc)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    found.then_some(cc)
}

#[test]
#[serial]
fn c_program_built_against_the_header_runs() {
    use std::process::Command;
    let Some(cc) = compiler("CC", "cc") else {
        eprintln!("skipped: no C compiler");
        return;
    };
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let lib_dir = library_dir();
    let program = lib_dir.join("dmxp_c_smoke");

    let status = Command::new(&cc)
        .args(["-std=c11", "-Wall", "-Wextra", "-Werror"])
        .arg("-I")
        .arg(root.join("include"))
        .arg(root.join("tests/c/smoke.c"))
        .arg("-o")
        .arg(&program)
        .arg("-L")
        .arg(&lib_dir)
        .arg("-ldmxp")
        .arg(format!("-Wl,-rpath,{}", lib_dir.display()))
        .status()
        .unwrap();
    assert!(status.success(), "the C program did not compile");

    if let Some(cxx) = compiler("CXX", "c++") {
        let status = Command::new(cxx)
            .args(["-fsyntax-only", "-Wall", "-Werror", "-x", "c++"])
            .arg(root.join("include/dmxp.h"))
            .status()
            .unwrap();
        assert!(status.success(), "the header is not valid C++");
    }

    let region = isolated_default_region();
    let mut child = Command::new(&program)
        .env("DMXP_REGION", &region.0)
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "the C program failed: {status}");
            break;
        }
        if std::time::Instant::now() > deadline {
            child.kill().ok();
            panic!("the C program hung");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
#[serial]
fn disconnected_once_the_producers_are_gone_and_the_channel_is_empty() {
    let (_region, id, producer, consumer) = channel();
    // SAFETY: the handles are live until freed below, and the data is valid.
    unsafe {
        assert_eq!(dmxp_consumer_disconnected(std::ptr::null_mut()), NULL_POINTER);
        assert_eq!(dmxp_consumer_disconnected(consumer), 0, "there is a producer");
        assert_eq!(dmxp_producer_send(producer, b"last".as_ptr(), 4), OK);
        dmxp_producer_free(producer);
        assert_eq!(dmxp_consumer_disconnected(consumer), 0, "a message is left");
        // The handle now holds it.
        assert_eq!(receive(consumer, 1).0, INVALID_ARG);
        assert_eq!(dmxp_consumer_disconnected(consumer), 0, "a message is held");
        assert_eq!(receive(consumer, 4).0, OK);
        assert_eq!(dmxp_consumer_disconnected(consumer), 1);
        let producer = open_producer(&id.to_string(), &options());
        assert_eq!(dmxp_consumer_disconnected(consumer), 0, "a producer is back");
        close(producer, consumer);
    }
}

// ---------------------------------------------------------------------------
// Python package (python/)
// ---------------------------------------------------------------------------

/// Rust sends, a Python process echoes each message back, Rust compares.
#[test]
#[serial]
fn messages_round_trip_between_rust_and_python() {
    use dmxp::MPMC::ChannelBuilder;
    let Some(python) = compiler("PYTHON", "python3") else {
        eprintln!("skipped: no Python");
        return;
    };
    let region = isolated_default_region();
    let open = |id| {
        ChannelBuilder::new(id)
            .capacity(16)
            .producer()
            .unwrap()
    };
    let (to_python, _from_python) = (open(210), open(211));
    let replies = ChannelBuilder::new(211)
        .consumer()
        .unwrap();

    let sizes = [0usize, 5, 900, 1500, 5000, 1 << 20];
    let sent: Vec<Vec<u8>> = sizes
        .iter()
        .map(|&n| (0..n).map(|i| (i % 251) as u8).collect())
        .collect();
    for message in &sent {
        to_python.send(message).unwrap();
    }

    let mut child = std::process::Command::new(python)
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests_py/echo.py"))
        .args(["210", "211", &sent.len().to_string()])
        .env("DMXP_REGION", &region.0)
        .env("DMXP_LIB", library_dir().join(LIBRARY))
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .spawn()
        .unwrap();

    let limit = std::time::Duration::from_secs(20);
    for expected in &sent {
        let got = replies.receive_timeout(limit).unwrap();
        if got.as_ref() != Some(expected) {
            child.kill().ok();
            panic!(
                "sent {} bytes, got back {:?}",
                expected.len(),
                got.map(|g| g.len())
            );
        }
    }
    assert!(child.wait().unwrap().success());
}
