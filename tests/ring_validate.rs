//! A damaged message costs that one message: one error, then receiving continues.
mod ring_support;

use std::io;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use dmxp::DmxpError;
use dmxp::MPMC::Buffer::Slot;
use ring_support::{within, Channel};
use serial_test::serial;
use sfb::OverflowHandle;

const CAPACITY: usize = 4;

/// Send a message, damage it in place, and check what receivers see.
fn damaged(size: usize, damage: impl Fn(&mut Slot) + Send + 'static) -> DmxpError {
    within(30, move || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        let mut error = None;
        // More rounds than slots, so a slot that isn't released would be noticed.
        for round in 0..CAPACITY as u64 * 3 {
            p.send(vec![1; size]).unwrap();
            p.send(b"next").unwrap();
            damage(unsafe { &mut *ch.slot(round * 2) });

            let specific = |e: std::io::Error| {
                assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
                DmxpError::from_io(&e).expect("a specific error").clone()
            };
            let peeked = specific(c.peek().unwrap_err());
            let received = specific(c.try_receive().unwrap_err());
            assert_eq!(peeked, received);
            assert_eq!(c.try_receive().unwrap().unwrap(), b"next", "round {round}");
            assert!(c.try_receive().unwrap().is_none());
            error = Some(received);
        }
        error.unwrap()
    })
}

fn edit_handle(slot: &mut Slot, edit: impl Fn(&mut OverflowHandle)) {
    let len = std::mem::size_of::<OverflowHandle>();
    let mut handle = OverflowHandle::from_bytes(&slot.payload[..len]).unwrap();
    edit(&mut handle);
    slot.payload[..len].copy_from_slice(handle.as_bytes());
}

#[test]
#[serial]
fn inline_length_larger_than_a_slot() {
    for len in [1025, u32::MAX] {
        let e = damaged(10, move |slot| slot.meta.payload_len = len);
        assert!(matches!(e, DmxpError::CorruptMessage(_)), "{e:?}");
    }
}

#[test]
#[serial]
fn large_message_with_a_bad_handle_length() {
    for len in [0, 23, 25, 1025, u32::MAX] {
        let e = damaged(5000, move |slot| slot.meta.payload_len = len);
        assert!(matches!(e, DmxpError::CorruptMessage(_)), "{len}: {e:?}");
    }
}

#[test]
#[serial]
fn large_message_whose_data_is_gone() {
    let wrong: [fn(&mut OverflowHandle); 5] = [
        |h| h.generation = h.generation.wrapping_add(1),
        |h| h.page_id = 1_000_000,
        |h| h.offset = u32::MAX,
        |h| h.size = u32::MAX,
        |h| *h = OverflowHandle::from_bytes(&[0xff; 24]).unwrap(),
    ];
    for edit in wrong {
        assert_eq!(damaged(5000, move |slot| edit_handle(slot, edit)), DmxpError::PayloadMissing);
    }
}

#[test]
#[serial]
fn blocking_and_timed_receives_report_it_too() {
    within(30, || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        for i in 0..2 {
            p.send(b"bad").unwrap();
            unsafe { (*ch.slot(i)).meta.payload_len = 5000 };
        }
        p.send(b"good").unwrap();
        assert!(c.receive().is_err());
        assert!(c.receive_timeout(std::time::Duration::from_secs(1)).is_err());
        assert_eq!(c.receive().unwrap(), b"good");
    });
}

#[test]
#[serial]
fn empty_messages_round_trip() {
    within(30, || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        p.send(b"").unwrap();
        p.send_batch(&[b"", b"x", b""]).unwrap();
        for expected in [&b""[..], b"", b"x", b""] {
            let (meta, data) = c.try_receive_with_meta().unwrap().unwrap();
            assert_eq!(data, expected);
            assert_eq!(meta.payload_len as usize, expected.len());
        }
        assert!(c.try_receive().unwrap().is_none());
    });
}

fn assert_damaged<T: std::fmt::Debug>(result: io::Result<T>) {
    let err = result.expect_err("the channel is damaged");
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::ChannelDamaged { channel: 0 }), "{err}");
}

/// A slot that is ahead of a cursor normally means that someone else has just moved the cursor.
#[test]
#[serial]
fn a_slot_number_from_the_future_is_an_error_and_not_an_endless_wait() {
    // `head` and `tail` are both at 2, so this is the next slot for either.
    for sequence in [4, 2 + CAPACITY as u64, 1 << 40, i64::MAX as u64] {
        within(30, move || {
            let ch = Channel::new(CAPACITY);
            let (p, c) = (ch.producer(), ch.consumer());
            for _ in 0..2 {
                p.send(b"x").unwrap();
                c.try_receive().unwrap().unwrap();
            }
            unsafe { (*ch.slot(2)).sequence.store(sequence, SeqCst) };
            // More than once: nothing is skipped, and no slot is claimed.
            for _ in 0..2 {
                assert_damaged(c.peek());
                assert_damaged(c.peek_timeout(Duration::from_secs(1)));
                assert_damaged(c.peek_timeout(Duration::MAX));
                assert_damaged(c.try_receive());
                assert_damaged(c.receive_timeout(Duration::from_secs(1)));
                assert_damaged(c.receive());
                assert_damaged(p.send(b"y"));
                assert_damaged(p.send(&[0; 5000]));
                assert_damaged(p.send_batch(&[b"y", b"z"]));
            }
            assert_eq!((ch.entry().head.load(SeqCst), ch.entry().tail.load(SeqCst)), (2, 2));
            assert_eq!(ch.region.region().store().shared_stats().unacked_entries, 0);
        });
    }
}

#[test]
#[serial]
fn a_batch_notices_a_damaged_slot_further_on() {
    within(30, || {
        let ch = Channel::new(CAPACITY);
        let p = ch.producer();
        unsafe { (*ch.slot(1)).sequence.store(9, SeqCst) };
        assert_damaged(p.send_batch(&[b"y", b"z"]));
        // The slot before it is fine.
        p.send(b"y").unwrap();
        assert_eq!(ch.consumer().try_receive().unwrap().unwrap(), b"y");
        assert_damaged(ch.consumer().try_receive());
    });
}

/// What the error tells people to do has to work.
#[test]
#[serial]
fn a_damaged_channel_can_be_removed() {
    within(30, || {
        let ch = Channel::new(CAPACITY);
        let (p, c) = (ch.producer(), ch.consumer());
        unsafe { (*ch.slot(0)).sequence.store(9, SeqCst) };
        assert_damaged(c.try_receive());
        drop((p, c));
        ch.region.remove_channel(0).unwrap();
        ch.region.create_channel(CAPACITY, Some(0)).unwrap();
        ch.producer().send(b"new").unwrap();
        assert_eq!(ch.consumer().try_receive().unwrap().unwrap(), b"new");
    });
}
